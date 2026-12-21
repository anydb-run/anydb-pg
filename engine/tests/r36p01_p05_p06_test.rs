//! Regression tests for `r36p01` (Int4 storage & ALTER/CTAS type gate),
//! `r36p05` (DROP CONSTRAINT PK explicit-txn HNSW guard & partitioned rekey),
//! and `r36p06` (REFRESH MATERIALIZED VIEW WITH NO DATA atomic fence CAS).

use std::{
  cell::{Cell, RefCell},
  error,
  rc::Rc,
  time::Instant,
};

use anydb_base::{
  AdaptiveWindow, ColId, OwnedDatum, PgDiag, TimeoutBudget, TimeoutCeiling, strinc,
};
use anydb_catalog::{MetaKind, hnsw_intent_db_prefix, meta_object_key};
use anydb_kv::{
  CoprBatch, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvIdentity, KvResult, ReadMode,
  Route, ScanReq,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_mock::{MockTiKvClient, PairLi, ValueLi};
use anydb_pg_engine::{EmbedSqlSession, auth::auth_lookup, engine::EngineCtx};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_runtime::AnyDbConfig;
use anydb_store::{decode_canonical_row, encode_canonical_row};
use hio::MockRuntime;
use hio_sync::AbortSource;
use hipstr::LocalHipStr;

mod support;

type TestResult = Result<(), Box<dyn error::Error>>;
type RowList = Vec<Vec<Option<Vec<u8>>>>;

async fn exec_sql<B: KvClient + 'static>(
  session: &mut EmbedSqlSession<B>,
  text: &str,
) -> Result<RowList, Box<PgDiag>> {
  let abort = AbortSource::new();
  let out_li = session
    .execute_simple(text, TimeoutBudget::empty(), &abort.token())
    .await?;
  let mut row_li = Vec::new();
  for out in out_li {
    if let ExecOutput::RowSet(batch) = out {
      for row in batch.row_li {
        row_li.push(row.iter().map(|cell| cell.map(<[u8]>::to_vec)).collect());
      }
    }
  }
  Ok(row_li)
}

async fn run_sql<B: KvClient + 'static>(
  session: &mut EmbedSqlSession<B>,
  text: &str,
) -> Result<RowList, Box<dyn error::Error>> {
  exec_sql(session, text)
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

fn cell_text(row: &[Option<Vec<u8>>], col: usize) -> Option<String> {
  row
    .get(col)?
    .as_deref()
    .map(|bytes| String::from_utf8_lossy(bytes).into_owned())
}

async fn scalar<B: KvClient + 'static>(
  session: &mut EmbedSqlSession<B>,
  sql: &str,
) -> Result<String, Box<dyn error::Error>> {
  let rows = run_sql(session, sql).await?;
  Ok(
    rows
      .first()
      .and_then(|row| cell_text(row, 0))
      .unwrap_or_else(|| String::from("NULL")),
  )
}

#[test]
fn r36p01_int4_persistable_and_alter_ctas_reject_unsupported() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, database, role) = engine
      .seed("r36", "r36_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = auth_lookup(org, database, role).identity.clone();
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
    run_sql(
      &mut session,
      "CREATE TABLE r36_int (id INT PRIMARY KEY, s SERIAL, v INT4)",
    )
    .await?;
    run_sql(
      &mut session,
      "INSERT INTO r36_int (id, v) VALUES (1, 42), (2, -7)",
    )
    .await?;
    run_sql(&mut session, "UPDATE r36_int SET v = 99 WHERE id = 1").await?;
    assert_eq!(
      scalar(&mut session, "SELECT v FROM r36_int WHERE id = 1").await?,
      "99"
    );
    assert_eq!(
      scalar(&mut session, "SELECT s FROM r36_int WHERE id = 2").await?,
      "2"
    );

    // Unsupported types must be rejected uniformly across CREATE, ADD COLUMN,
    // ALTER COLUMN TYPE, and array element types. Note that the parser currently
    // lowers `*range`/`*multirange` names to `SqlType::Text`, so test real
    // non-persistable geometric and vector types here.
    for sql in [
      "CREATE TABLE r36_bad_pt (c point)",
      "ALTER TABLE r36_int ADD COLUMN c point",
      "ALTER TABLE r36_int ADD COLUMN c box",
      "ALTER TABLE r36_int ADD COLUMN c polygon",
      "ALTER TABLE r36_int ADD COLUMN c int2vector",
      "ALTER TABLE r36_int ADD COLUMN c point[]",
      "CREATE TABLE r36_empty (id INT)",
    ] {
      if sql.starts_with("CREATE TABLE r36_empty") {
        run_sql(&mut session, sql).await?;
        continue;
      }
      let err = exec_sql(&mut session, sql)
        .await
        .err()
        .ok_or_else(|| format!("expected 0A000 for `{sql}`"))?;
      assert_eq!(err.sqlstate, "0A000", "sql={sql}, msg={}", err.message);
    }
    let alter_err = exec_sql(
      &mut session,
      "ALTER TABLE r36_empty ALTER COLUMN id TYPE box",
    )
    .await
    .err()
    .ok_or("expected 0A000 for ALTER COLUMN TYPE box")?;
    assert_eq!(alter_err.sqlstate, "0A000");

    // CTAS with Int4 columns must succeed and preserve rows.
    run_sql(
      &mut session,
      "CREATE TABLE r36_ctas AS SELECT id, v FROM r36_int",
    )
    .await?;
    assert_eq!(
      scalar(&mut session, "SELECT count(*) FROM r36_ctas").await?,
      "2"
    );

    // Verify Row v2 canonical round-trip for Int4 scalar matches the table schema.
    let meta = engine
      .probe()
      .dir
      .borrow()
      .table(auth.org_id, auth.db_id, "r36_int")
      .ok_or("r36_int missing from catalog")?
      .meta
      .clone();
    let col_li = [(ColId::new(1), OwnedDatum::Int4(-123_456))];
    let encoded = encode_canonical_row(&col_li)?;
    let decoded = decode_canonical_row(&encoded, &[ColId::new(1)], &meta)?;
    assert_eq!(decoded, vec![(ColId::new(1), OwnedDatum::Int4(-123_456))]);
    Ok(())
  })
}

#[test]
fn r36p05_drop_pk_hnsw_explicit_guard_and_partition_rekey() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, database, role) = engine
      .seed("r36h", "r36h_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = auth_lookup(org, database, role).identity.clone();
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());

    run_sql(&mut session, "CREATE EXTENSION vector").await?;
    // Create the partitioned parent with PK and empty HNSW index first, then
    // declare the child partition with `PARTITION OF` so metadata copies
    // directly without triggering an online PD GC backfill.
    run_sql(
      &mut session,
      "CREATE TABLE r36_pvec (id BIGINT NOT NULL, p BIGINT NOT NULL, emb VECTOR(2), PRIMARY KEY (id, p)) PARTITION BY RANGE (p)",
    )
    .await?;
    run_sql(
      &mut session,
      "CREATE INDEX r36_pvec_hnsw ON r36_pvec USING hnsw (emb vector_l2_ops)",
    )
    .await?;
    run_sql(
      &mut session,
      "CREATE TABLE r36_pvec_1 PARTITION OF r36_pvec FOR VALUES FROM (1) TO (10)",
    )
    .await?;
    run_sql(
      &mut session,
      "INSERT INTO r36_pvec VALUES (10, 1, '[1,0]'), (20, 1, '[0,1]')",
    )
    .await?;

    // Explicit transaction block on the child partition must observe the root
    // HNSW index and reject PK drop with 25001.
    run_sql(&mut session, "BEGIN").await?;
    let child_err = exec_sql(
      &mut session,
      "ALTER TABLE r36_pvec_1 DROP CONSTRAINT r36_pvec_pkey",
    )
    .await
    .err()
    .ok_or("expected 25001 for explicit-txn child partition PK drop on shared HNSW table")?;
    assert_eq!(child_err.sqlstate, "25001", "msg={}", child_err.message);
    run_sql(&mut session, "ROLLBACK").await?;

    // Auto-commit PK drop succeeds, rebuilds the root HNSW handles, and
    // clears every staged HNSW intent marker.
    run_sql(
      &mut session,
      "ALTER TABLE r36_pvec_1 DROP CONSTRAINT r36_pvec_pkey",
    )
    .await?;
    assert_eq!(
      scalar(
        &mut session,
        "SELECT id FROM r36_pvec ORDER BY emb <-> '[1,0]' LIMIT 1"
      )
      .await?,
      "10"
    );
    assert_eq!(
      scalar(
        &mut session,
        "SELECT id FROM r36_pvec ORDER BY emb <-> '[0,1]' LIMIT 1"
      )
      .await?,
      "20"
    );
    let backend = engine.probe().kv.backend();
    let prefix = hnsw_intent_db_prefix(auth.org_id.get(), auth.db_id.get());
    let end = strinc(&prefix).ok_or("intent prefix has no successor")?;
    let ts = backend.tso().await?;
    let leftover = backend
      .scan(ScanReq {
        begin: prefix,
        end,
        ts,
        limit: 1_000,
        mode: ReadMode::Leader,
        busy_threshold_ms: 0,
        not_fill_cache: false,
        request_source: LocalHipStr::from("r36p05_test"),
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
      })
      .await?;
    assert!(
      leftover.is_empty(),
      "expected zero leftover HNSW intent markers, got {}",
      leftover.len()
    );
    Ok(())
  })
}

#[derive(Clone)]
struct HijackFenceKv {
  inner: MockTiKvClient,
  armed: Rc<Cell<bool>>,
  seen_prewrite_cnt: Rc<Cell<usize>>,
  hijacked: Rc<Cell<bool>>,
  view_key_raw: Rc<RefCell<Option<Vec<u8>>>>,
  hijacked_val: Rc<RefCell<Option<Vec<u8>>>>,
}

impl KvIdentity for HijackFenceKv {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvTxnRpc for HijackFenceKv {
  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
    if self.armed.get()
      && !self.hijacked.get()
      && let Some(raw_key) = self.view_key_raw.borrow().as_ref()
      && req.mutation_li.iter().any(|m| m.key == *raw_key)
    {
      let seen = self.seen_prewrite_cnt.get() + 1;
      self.seen_prewrite_cnt.set(seen);
      // 1st prewrite is `claim_view_refresh`; hijack the 2nd (`finish_view_refresh`)
      // to simulate another node taking over after the fence was verified.
      if seen == 2 {
        self.hijacked.set(true);
        let packed = self.inner.keyspace().pack_key(raw_key);
        let cluster = self.inner.cluster();
        let takeover_start = cluster.tso_one();
        let takeover_commit = cluster.tso_one();
        let mut hijacked_bytes = cluster
          .get_value(&packed, takeover_start)
          .unwrap_or_default();
        // Flip the trailing `fence_token` byte so the concurrent committed row
        // belongs to a different refresh owner; neither `finish_view_refresh`
        // nor the subsequent `abort_view_refresh` may touch it.
        if let Some(last) = hijacked_bytes.last_mut() {
          *last ^= 0x01;
        }
        *self.hijacked_val.borrow_mut() = Some(hijacked_bytes.clone());
        cluster.commit_write(
          vec![(packed, Some(hijacked_bytes))],
          takeover_start,
          takeover_commit,
          0,
        );
      }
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

impl KvClient for HijackFenceKv {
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
}

#[test]
fn r36p06_refresh_matview_with_no_data_is_atomic_and_fenced() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let (base_engine, cluster) = support::engine_parts(&cfg)?;
    let inner = base_engine.probe().kv.backend().clone();
    let armed = Rc::new(Cell::new(false));
    let hijacked = Rc::new(Cell::new(false));
    let view_key_raw = Rc::new(RefCell::new(None));
    let hijacked_val = Rc::new(RefCell::new(None));
    let wrapped = HijackFenceKv {
      inner: inner.clone(),
      armed: Rc::clone(&armed),
      seen_prewrite_cnt: Rc::new(Cell::new(0)),
      hijacked: Rc::clone(&hijacked),
      view_key_raw: Rc::clone(&view_key_raw),
      hijacked_val: Rc::clone(&hijacked_val),
    };
    let engine = Rc::new(EngineCtx::from_backend(wrapped, &cfg)?);
    let (org, database, role) = engine
      .seed("r36mv", "r36mv_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = auth_lookup(org, database, role).identity.clone();
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());

    run_sql(&mut session, "CREATE TABLE r36_src (id INT PRIMARY KEY)").await?;
    run_sql(&mut session, "INSERT INTO r36_src VALUES (1), (2)").await?;
    run_sql(
      &mut session,
      "CREATE MATERIALIZED VIEW r36_mv AS SELECT id FROM r36_src",
    )
    .await?;
    assert_eq!(
      scalar(&mut session, "SELECT count(*) FROM r36_mv").await?,
      "2"
    );

    let view = engine
      .probe()
      .dir
      .borrow()
      .view_li(auth.org_id, auth.db_id)
      .find(|entry| entry.meta.name.as_str() == "r36_mv")
      .ok_or("matview missing")?
      .clone();
    let raw_key = meta_object_key(
      MetaKind::View.table_id(),
      auth.org_id.get(),
      auth.db_id.get(),
      view.meta.schema_id.get(),
      u64::from(view.meta.view_id),
    );
    *view_key_raw.borrow_mut() = Some(raw_key.clone());

    // Normal WITH NO DATA transition succeeds atomically.
    run_sql(
      &mut session,
      "REFRESH MATERIALIZED VIEW r36_mv WITH NO DATA",
    )
    .await?;
    let after = engine
      .probe()
      .dir
      .borrow()
      .view_li(auth.org_id, auth.db_id)
      .find(|entry| entry.meta.name.as_str() == "r36_mv")
      .ok_or("matview missing after WITH NO DATA")?
      .clone();
    assert!(!after.populated);
    assert!(after.refresh_fence.is_none());
    assert_eq!(after.refresh_epoch, view.refresh_epoch + 1);

    // Concurrent commit on the view key during `finish_view_refresh` prewrite
    // must trigger 40001 instead of blindly overwriting the newer owner row.
    armed.set(true);
    let err = exec_sql(
      &mut session,
      "REFRESH MATERIALIZED VIEW r36_mv WITH NO DATA",
    )
    .await
    .err()
    .ok_or("expected 40001 when view key changed before prewrite")?;
    assert!(hijacked.get(), "prewrite hook must have fired");
    assert_eq!(err.sqlstate, "40001", "msg={}", err.message);
    let live_key = inner.keyspace().pack_key(&raw_key);
    let latest_ts = cluster.tso_one();
    assert_eq!(
      cluster.get_value(&live_key, latest_ts),
      *hijacked_val.borrow(),
      "concurrent owner view row must not be overwritten by stale WITH NO DATA"
    );
    Ok(())
  })
}
