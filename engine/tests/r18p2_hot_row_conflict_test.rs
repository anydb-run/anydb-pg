//! r18p2: high-concurrency hot-row update conflict retries, explicit lock
//! timeout clamping, and bounded autocommit insert retries.

use std::{
  cell::{Cell, RefCell},
  error,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{AdaptiveWindow, FlowError, KeyspaceId, TimeoutBudget, TimeoutCeiling, Tso};
use anydb_cdc::{CdcChangeBatch, PipelineCfg};
use anydb_kv::{
  CoprBatch, CoprReq, DestroyReq, GetReq, KeyLi, KeyspaceCodec, KvClient, KvError, KvIdentity,
  KvResult, LockedKey, Route, ScanLockReq, ScanLockResp, ScanReq, TxnHeartbeatHub,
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
  JoinHandle, MockRuntime,
  sync::{AbortSource, AbortToken},
  try_spawn_local,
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

#[derive(Default)]
struct ConflictState {
  lock_key_locked_left: u32,
  lock_always_locked: bool,
  prewrite_region_err_left: u32,
  prewrite_retry_exhausted_left: u32,
  prewrite_undetermined_once: bool,
  prewrite_conflict_left: u32,
  lock_call_cnt: u32,
  prewrite_call_cnt: u32,
}

#[derive(Clone)]
struct ConflictClient {
  inner: MockTiKvClient,
  state: Rc<RefCell<ConflictState>>,
}

impl ConflictClient {
  fn new(inner: MockTiKvClient) -> (Self, Rc<RefCell<ConflictState>>) {
    let state = Rc::new(RefCell::new(ConflictState::default()));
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
      primary: key.clone(),
      key,
      lock_ts: 1,
      ttl: 60_000,
      lock_type: 0,
      min_commit_ts: 0,
      use_async_commit: false,
      secondary_li: Vec::new(),
      txn_size: 1,
      for_update_ts: 1,
      shared_lock_li: Vec::new(),
    }
  }
}

struct ConflictCdcFeed(MockCdcFeed);

impl CdcFeedSpi for ConflictCdcFeed {
  async fn next(&mut self) -> anydb_cdc::Result<Option<CdcChangeBatch>> {
    self.0.next().await
  }

  fn abort(&mut self) {
    self.0.abort();
  }
}

impl CdcOpen<ConflictClient> for ConflictCdcFeed {
  fn open(
    client: &ConflictClient,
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

impl KvIdentity for ConflictClient {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvTxnRpc for ConflictClient {
  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
    // Only user table row writes (`t<phys_table_id>=1024+>_r...`) trigger
    // injected conflicts; this skips table-lock grant prewrites handled in
    // `lock_table/exec.rs`.
    let is_row_write = req.mutation_li.iter().any(|m| {
      if m.key.len() < 11 || m.key[0] != b't' || &m.key[9..11] != b"_r" {
        return false;
      }
      let mut buf = [0_u8; 8];
      buf.copy_from_slice(&m.key[1..9]);
      let table_id = (u64::from_be_bytes(buf) ^ (1_u64 << 63)) as i64;
      table_id >= 1024
    });
    let inject = {
      let mut state = self.state.borrow_mut();
      if is_row_write {
        state.prewrite_call_cnt = state.prewrite_call_cnt.saturating_add(1);
        if state.prewrite_undetermined_once {
          state.prewrite_undetermined_once = false;
          Some(KvError::Undetermined)
        } else if state.prewrite_region_err_left > 0 {
          state.prewrite_region_err_left -= 1;
          Some(KvError::RegionError("epoch changed"))
        } else if state.prewrite_retry_exhausted_left > 0 {
          state.prewrite_retry_exhausted_left -= 1;
          Some(KvError::Flow(FlowError::RetryExhausted))
        } else if state.prewrite_conflict_left > 0 {
          state.prewrite_conflict_left -= 1;
          Some(KvError::Conflict)
        } else {
          None
        }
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
    let lock_key = {
      let mut state = self.state.borrow_mut();
      state.lock_call_cnt = state.lock_call_cnt.saturating_add(1);
      if state.lock_always_locked {
        req.key_li.first().cloned()
      } else if state.lock_key_locked_left > 0 {
        state.lock_key_locked_left -= 1;
        req.key_li.first().cloned()
      } else {
        None
      }
    };
    if let Some(key) = lock_key {
      return Err(KvError::KeyLocked(Box::new(Self::dummy_lock(key))));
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

impl KvClient for ConflictClient {
  async fn tso(&self) -> KvResult<u64> {
    self.inner.tso().await
  }

  async fn get(&self, req: GetReq) -> KvResult<ValueLi> {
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

  fn window(&self, store_id: u64) -> Rc<AdaptiveWindow> {
    self.inner.window(store_id)
  }

  fn copr_cache_enabled(&self) -> bool {
    self.inner.copr_cache_enabled()
  }

  fn heartbeat_hub(&self) -> Option<Rc<TxnHeartbeatHub<Self>>> {
    None
  }
}

async fn setup_conflict_instance() -> Result<
  (
    AnyDbInstance<ConflictClient, ConflictCdcFeed, MockCluster>,
    Rc<EngineCtx<ConflictClient>>,
    anydb_engine_spi::SessionIdentity,
    Rc<RefCell<ConflictState>>,
  ),
  Box<dyn error::Error>,
> {
  let cfg = AnyDbConfig::default();
  let cluster = MockCluster::new();
  let codec = cluster.add_keyspace(&cfg.keyspace);
  let id = KeyspaceId::new(codec.id.unwrap_or(1).min(0x00FF_FFFF))?;
  let keyspace = KeyspaceCodec::new(id, &codec.name);
  let (client, state) = ConflictClient::new(MockTiKvClient::new(cluster.clone(), keyspace));
  let engine = EngineCtx::from_backend(client, &cfg)?;
  let instance =
    AnyDbInstance::from_engine(cfg, engine, &PluginSet::new(), Tso::ZERO, Rc::new(cluster)).await?;
  let engine = instance.engine_handle();
  let (org, db, role) = engine
    .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
    .await?;
  let auth = auth_lookup(org, db, role).identity;
  let mut setup = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
  let budget = TimeoutBudget::empty();
  let abort = AbortSource::new().token();
  sql(
    setup
      .execute_simple(
        "CREATE TABLE usertable (ycsb_key TEXT PRIMARY KEY, field0 TEXT, n INT); \
         INSERT INTO usertable VALUES ('hot', 'init', 0)",
        budget,
        &abort,
      )
      .await,
  )?;
  Ok((instance, engine, auth, state))
}

async fn setup_mock_instance() -> Result<
  (
    AnyDbInstance<MockTiKvClient, MockCdcFeed, MockCluster>,
    Rc<EngineCtx<MockTiKvClient>>,
    anydb_engine_spi::SessionIdentity,
  ),
  Box<dyn error::Error>,
> {
  let cfg = AnyDbConfig::default();
  let cluster = MockCluster::new();
  let codec = cluster.add_keyspace(&cfg.keyspace);
  let id = KeyspaceId::new(codec.id.unwrap_or(1).min(0x00FF_FFFF))?;
  let keyspace = KeyspaceCodec::new(id, &codec.name);
  let engine = EngineCtx::from_backend(MockTiKvClient::new(cluster.clone(), keyspace), &cfg)?;
  let instance =
    AnyDbInstance::from_engine(cfg, engine, &PluginSet::new(), Tso::ZERO, Rc::new(cluster)).await?;
  let engine = instance.engine_handle();
  let (org, db, role) = engine
    .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
    .await?;
  let auth = auth_lookup(org, db, role).identity;
  let mut setup = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
  let budget = TimeoutBudget::empty();
  let abort = AbortSource::new().token();
  sql(
    setup
      .execute_simple(
        "CREATE TABLE usertable (ycsb_key TEXT PRIMARY KEY, field0 TEXT, n INT); \
         INSERT INTO usertable VALUES ('hot', 'init', 0)",
        budget,
        &abort,
      )
      .await,
  )?;
  Ok((instance, engine, auth))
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
fn fast_update_retries_lock_unavailable_and_shares_lock_deadline() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (instance, engine, auth, state) = setup_conflict_instance().await?;
    let mut session = EmbedSqlSession::new(engine, auth);
    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new().token();
    sql(
      session
        .parse(
          "upd",
          "UPDATE usertable SET n = n + 1 WHERE ycsb_key = $1",
          &[],
          budget,
          &abort,
        )
        .await,
    )?;

    // Inject transient conflict + LockUnavailable (mapped from KeyLocked).
    {
      let mut guard = state.borrow_mut();
      guard.prewrite_conflict_left = 1;
      guard.lock_key_locked_left = 2;
    }
    sql(session.begin_simple_batch(budget, &abort).await)?;
    run_extended_stmt(&mut session, "p1", "upd", &[Some(b"hot")], budget, &abort).await?;
    sql(session.sync(true).await)?;

    let out = sql(
      session
        .execute_simple(
          "SELECT n FROM usertable WHERE ycsb_key = 'hot'",
          budget,
          &abort,
        )
        .await,
    )?;
    assert_eq!(first_cell_text(out[0].clone()).as_deref(), Some("1"));
    assert!(state.borrow().lock_call_cnt >= 3);

    // Explicit `lock_timeout` must bound the entire retry loop instead of
    // multiplying by MAX_FAST_UPDATE_RETRY.
    sql(
      session
        .execute_simple("SET lock_timeout = '50ms'", budget, &abort)
        .await,
    )?;
    {
      let mut guard = state.borrow_mut();
      guard.prewrite_conflict_left = 1;
      guard.lock_always_locked = true;
    }
    let started = Instant::now();
    sql(session.begin_simple_batch(budget, &abort).await)?;
    let err = run_extended_stmt(&mut session, "p2", "upd", &[Some(b"hot")], budget, &abort)
      .await
      .expect_err("persistent lock under lock_timeout must fail");
    assert!(
      err.starts_with("55P03:"),
      "expected 55P03 lock timeout, got {err}"
    );
    assert!(
      started.elapsed() < Duration::from_secs(1),
      "retry loop must share one lock deadline"
    );

    instance.shutdown().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

#[test]
fn concurrent_32_hot_row_updates_and_inserts_succeed_zero_error() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (instance, engine, auth) = setup_mock_instance().await?;
    let budget = TimeoutBudget::empty();
    let ok_cnt = Rc::new(Cell::new(0u32));
    let mut handle_li: Vec<JoinHandle<Result<(), String>>> = Vec::with_capacity(32);

    // 32 concurrent workers hammering the exact same hot row via fast update.
    for worker in 0..32u32 {
      let engine = Rc::clone(&engine);
      let auth = auth.clone();
      let ok_cnt = Rc::clone(&ok_cnt);
      let handle = try_spawn_local(async move {
        let mut session = EmbedSqlSession::new(engine, auth);
        let abort = AbortSource::new().token();
        sql(
          session
            .parse(
              "upd",
              "UPDATE usertable SET n = n + 1 WHERE ycsb_key = $1",
              &[],
              budget,
              &abort,
            )
            .await,
        )?;
        for round in 0..3u32 {
          let portal = format!("u_{worker}_{round}");
          sql(session.begin_simple_batch(budget, &abort).await)?;
          run_extended_stmt(
            &mut session,
            &portal,
            "upd",
            &[Some(b"hot")],
            budget,
            &abort,
          )
          .await?;
          sql(session.sync(true).await)?;
          ok_cnt.set(ok_cnt.get().saturating_add(1));
        }
        Ok(())
      })
      .map_err(|_| "spawn update worker failed")?;
      handle_li.push(handle);
    }
    for handle in handle_li {
      handle.await??;
    }
    assert_eq!(ok_cnt.get(), 96);

    let mut verify = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
    let abort = AbortSource::new().token();
    let out = sql(
      verify
        .execute_simple(
          "SELECT n FROM usertable WHERE ycsb_key = 'hot'",
          budget,
          &abort,
        )
        .await,
    )?;
    assert_eq!(first_cell_text(out[0].clone()).as_deref(), Some("96"));

    // 32 concurrent workers inserting distinct keys into the fresh table.
    let mut ins_handle_li: Vec<JoinHandle<Result<(), String>>> = Vec::with_capacity(32);
    for worker in 0..32u32 {
      let engine = Rc::clone(&engine);
      let auth = auth.clone();
      let handle = try_spawn_local(async move {
        let mut session = EmbedSqlSession::new(engine, auth);
        let abort = AbortSource::new().token();
        let key = format!("user{worker:04}");
        let stmt = format!("INSERT INTO usertable VALUES ('{key}', 'val', {worker})");
        sql(session.execute_simple(&stmt, budget, &abort).await)?;
        Ok(())
      })
      .map_err(|_| "spawn insert worker failed")?;
      ins_handle_li.push(handle);
    }
    for handle in ins_handle_li {
      handle.await??;
    }
    let cnt_out = sql(
      verify
        .execute_simple("SELECT COUNT(*) FROM usertable", budget, &abort)
        .await,
    )?;
    assert_eq!(first_cell_text(cnt_out[0].clone()).as_deref(), Some("33"));

    instance.shutdown().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

#[test]
fn autocommit_insert_retries_transient_errors_but_not_unique_or_undetermined() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (instance, engine, auth, state) = setup_conflict_instance().await?;
    let mut session = EmbedSqlSession::new(engine, auth);
    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new().token();

    {
      let mut guard = state.borrow_mut();
      guard.prewrite_call_cnt = 0;
      guard.prewrite_region_err_left = 1;
      guard.prewrite_retry_exhausted_left = 1;
    }
    sql(
      session
        .execute_simple(
          "INSERT INTO usertable VALUES ('new1', 'ok', 1)",
          budget,
          &abort,
        )
        .await,
    )?;
    assert_eq!(state.borrow().prewrite_call_cnt, 3);

    // Duplicate PK (`23505`) must fail immediately without retry.
    let before = state.borrow().prewrite_call_cnt;
    let dup_err = sql(
      session
        .execute_simple(
          "INSERT INTO usertable VALUES ('new1', 'dup', 2)",
          budget,
          &abort,
        )
        .await,
    )
    .expect_err("duplicate PK must not be retried");
    assert!(
      dup_err.starts_with("23505:"),
      "expected 23505, got {dup_err}"
    );
    assert_eq!(state.borrow().prewrite_call_cnt - before, 1);

    // `Undetermined` must never be replayed blindly.
    state.borrow_mut().prewrite_undetermined_once = true;
    let before = state.borrow().prewrite_call_cnt;
    let undet_err = sql(
      session
        .execute_simple(
          "INSERT INTO usertable VALUES ('new2', 'undet', 3)",
          budget,
          &abort,
        )
        .await,
    )
    .expect_err("undetermined insert must never retry");
    assert!(
      undet_err.contains("undetermined"),
      "expected undetermined error, got {undet_err}"
    );
    assert_eq!(state.borrow().prewrite_call_cnt - before, 1);

    instance.shutdown().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))
}
