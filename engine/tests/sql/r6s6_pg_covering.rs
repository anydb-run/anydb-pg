//! End-to-end PostgreSQL covering index scan verification.
//!
//! Covers three-way comparison (key-only vs key + INCLUDE vs non-covering),
//! EXPLAIN plan inspection, 1 / 257 / 10000 row cardinalities, single hotspot,
//! multi-region interleaved PK splits, duplicate keys across pages, ASC / DESC
//! ordering, residual filters, LIMIT 1 truncation, normalized/sys-col/lock
//! fallbacks, and transactional overlay/savepoint/rollback/isolation/abort.

use core::fmt::Write as _;
use std::{
  cell::{Cell, RefCell},
  collections::BTreeSet,
  error,
  rc::Rc,
  time::Instant,
};

use anydb_base::{AdaptiveWindow, TimeoutBudget, TimeoutCeiling};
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
use anydb_pg_engine::{EmbedSqlSession, EngineCtx, auth::auth_lookup};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;
use hio_sync::AbortSource;

use crate::support;

type TestResult = Result<(), Box<dyn error::Error>>;

#[derive(Debug, Clone, Copy, Default)]
struct MetricSnap {
  base_get_key_cnt: usize,
  base_scan_cnt: usize,
  index_scan_cnt: usize,
  copr_rpc_cnt: usize,
  copr_index_rpc_cnt: usize,
  copr_table_rpc_cnt: usize,
  copr_region_cnt: usize,
  copr_processed_byte_cnt: u64,
  copr_handle_byte_cnt: usize,
  copr_value_cnt: usize,
  copr_row_max: usize,
}

#[derive(Default)]
struct RecordLog {
  cnt: Cell<MetricSnap>,
  table_key_set: RefCell<BTreeSet<Vec<u8>>>,
  index_key_set: RefCell<BTreeSet<Vec<u8>>>,
}

impl RecordLog {
  fn reset(&self) {
    self.cnt.set(MetricSnap::default());
  }

  fn snap(&self) -> MetricSnap {
    self.cnt.get()
  }

  fn update(&self, f: impl FnOnce(&mut MetricSnap)) {
    let mut m = self.cnt.get();
    f(&mut m);
    self.cnt.set(m);
  }

  fn clear_written(&self) {
    self.table_key_set.borrow_mut().clear();
    self.index_key_set.borrow_mut().clear();
  }
}

#[derive(Clone)]
struct RecordingClient {
  inner: MockTiKvClient,
  log: Rc<RecordLog>,
}

impl RecordingClient {
  fn is_user_table_key(key: &[u8]) -> bool {
    key.starts_with(b"t") && !Self::is_index_key(key)
  }

  fn is_index_key(key: &[u8]) -> bool {
    key.windows(2).any(|win| win == b"_i")
  }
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
    {
      let mut t_set = self.log.table_key_set.borrow_mut();
      let mut i_set = self.log.index_key_set.borrow_mut();
      for entry in req.mutation_li.iter() {
        if Self::is_index_key(&entry.key) {
          i_set.insert(entry.key.clone());
        } else if Self::is_user_table_key(&entry.key) {
          t_set.insert(entry.key.clone());
        }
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

  async fn buffer_get(&self, req: BufferGetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.buffer_get(req).await
  }
}

impl KvClient for RecordingClient {
  async fn tso(&self) -> KvResult<u64> {
    self.inner.tso().await
  }

  async fn get(&self, req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    if !matches!(
      req.request_source.as_deref(),
      Some("internal_catalog" | "internal_stats")
    ) {
      let base_cnt = req
        .key_li
        .iter()
        .filter(|key| Self::is_user_table_key(key))
        .count();
      self
        .log
        .update(|m| m.base_get_key_cnt = m.base_get_key_cnt.saturating_add(base_cnt));
    }
    self.inner.get(req).await
  }

  async fn scan(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    if !matches!(
      req.request_source.as_str(),
      "internal_catalog" | "internal_stats"
    ) {
      self.log.update(|m| {
        if Self::is_index_key(&req.begin) {
          m.index_scan_cnt = m.index_scan_cnt.saturating_add(1);
        } else if Self::is_user_table_key(&req.begin) {
          m.base_scan_cnt = m.base_scan_cnt.saturating_add(1);
        }
      });
    }
    self.inner.scan(req).await
  }

  async fn scan_reverse(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    if !matches!(
      req.request_source.as_str(),
      "internal_catalog" | "internal_stats"
    ) {
      self.log.update(|m| {
        if Self::is_index_key(&req.begin) {
          m.index_scan_cnt = m.index_scan_cnt.saturating_add(1);
        } else if Self::is_user_table_key(&req.begin) {
          m.base_scan_cnt = m.base_scan_cnt.saturating_add(1);
        }
      });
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
    let (mut is_index, mut is_table) = (false, false);
    for task in &req.task_li {
      if let Ok(logical) = self.inner.keyspace().strip_key(&task.range.start) {
        is_index |= Self::is_index_key(logical);
        is_table |= Self::is_user_table_key(logical);
      }
    }
    let batch = self.inner.coprocessor(req).await?;
    let row_cnt = batch
      .value_li
      .len()
      .checked_div(batch.col_cnt)
      .unwrap_or_else(|| batch.handle_off.len().saturating_sub(1));
    self.log.update(|m| {
      m.copr_rpc_cnt = m.copr_rpc_cnt.saturating_add(1);
      m.copr_index_rpc_cnt = m.copr_index_rpc_cnt.saturating_add(usize::from(is_index));
      m.copr_table_rpc_cnt = m.copr_table_rpc_cnt.saturating_add(usize::from(is_table));
      m.copr_region_cnt = m.copr_region_cnt.saturating_add(batch.region_cnt);
      m.copr_processed_byte_cnt = m
        .copr_processed_byte_cnt
        .saturating_add(batch.usage.processed_byte_cnt);
      m.copr_handle_byte_cnt = m
        .copr_handle_byte_cnt
        .saturating_add(batch.handle_buf.len());
      m.copr_value_cnt = m.copr_value_cnt.saturating_add(batch.value_li.len());
      m.copr_row_max = m.copr_row_max.max(row_cnt);
    });
    Ok(batch)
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

  fn region_cnt(&self, key_li: &[&[u8]]) -> Option<usize> {
    self.inner.region_cnt(key_li)
  }

  async fn warm_prefix(&self, start: &[u8], end: &[u8], max_region: usize, budget: TimeoutBudget) -> KvResult<()> {
    self.inner.warm_prefix(start, end, max_region, budget).await
  }

  async fn warm_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize, budget: TimeoutBudget) -> KvResult<()> {
    self.inner.warm_suffix(lower, upper, max_region, budget).await
  }

  async fn warm_region_cnt(&self, key_li: &[&[u8]]) -> KvResult<usize> {
    self.inner.warm_region_cnt(key_li).await
  }
}

struct Fixture {
  cluster: MockCluster,
  keyspace: KeyspaceCodec,
  log: Rc<RecordLog>,
  session_a: EmbedSqlSession<RecordingClient>,
  session_b: EmbedSqlSession<RecordingClient>,
}

impl Fixture {
  async fn new() -> Result<Self, Box<dyn error::Error>> {
    let cfg = AnyDbConfig::default();
    let cluster = MockCluster::new();
    let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
    let base = MockTiKvClient::new(cluster.clone(), keyspace.clone());
    let log = Rc::new(RecordLog::default());
    let engine = EngineCtx::from_backend(
      RecordingClient {
        inner: base,
        log: Rc::clone(&log),
      },
      &cfg,
    )?;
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
      cluster,
      keyspace,
      log,
      session_a,
      session_b,
    })
  }

  fn split_collected_regions(&self) {
    let split_list = |li: Vec<Vec<u8>>| {
      if li.len() >= 4 {
        for idx in [li.len() / 4, li.len() / 2, (li.len() * 3) / 4] {
          let physical = self.keyspace.pack_key(&li[idx]);
          self.cluster.split_region(&physical);
        }
      }
    };
    split_list(self.log.table_key_set.borrow().iter().cloned().collect());
    split_list(self.log.index_key_set.borrow().iter().cloned().collect());
  }
}

fn diag(err: Box<anydb_pg_err::PgDiag>) -> Box<dyn error::Error> {
  format!("{} ({})", err.message, err.sqlstate).into()
}

async fn exec_ok(session: &mut EmbedSqlSession<RecordingClient>, sql: &str) -> TestResult {
  let abort = AbortSource::new();
  session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(diag)?;
  Ok(())
}

async fn exec_rows(
  session: &mut EmbedSqlSession<RecordingClient>,
  sql: &str,
) -> Result<Vec<Vec<Option<String>>>, Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let out_li = session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(diag)?;
  let Some(ExecOutput::RowSet(batch)) = out_li.into_iter().next() else {
    return Ok(Vec::new());
  };
  let mut out = Vec::with_capacity(batch.row_li.len());
  for row in batch.row_li {
    let mut col_out = Vec::with_capacity(row.len());
    for cell in row.iter() {
      let text = match cell {
        Some(raw) => Some(String::from_utf8(raw.to_vec())?),
        None => None,
      };
      col_out.push(text);
    }
    out.push(col_out);
  }
  Ok(out)
}

async fn exec_explain(
  session: &mut EmbedSqlSession<RecordingClient>,
  sql: &str,
) -> Result<String, Box<dyn error::Error>> {
  let row_li = exec_rows(session, sql).await?;
  let mut out = String::new();
  for row in row_li {
    if let Some(Some(line)) = row.first() {
      out.push_str(line);
      out.push('\n');
    }
  }
  Ok(out)
}

fn assert_zero_base(snap: MetricSnap, ctx: &str) {
  assert_eq!(snap.base_get_key_cnt, 0, "{ctx}: base_get_key_cnt");
  assert_eq!(snap.base_scan_cnt, 0, "{ctx}: base_scan_cnt");
  assert_eq!(snap.copr_table_rpc_cnt, 0, "{ctx}: copr_table_rpc_cnt");
  assert_eq!(snap.copr_handle_byte_cnt, 0, "{ctx}: copr_handle_byte_cnt");
}

async fn batch_insert_item(
  session: &mut EmbedSqlSession<RecordingClient>,
  table: &str,
  row_cnt: usize,
  hotspot_mod: i64,
  interleave_stride: usize,
) -> TestResult {
  let batch = 500;
  let mut start = 0;
  while start < row_cnt {
    let end = (start + batch).min(row_cnt);
    let mut sql = format!("INSERT INTO {table} (id, k, x, body) VALUES ");
    for idx in start..end {
      if idx > start {
        sql.push_str(", ");
      }
      // Interleave primary-key handles across distinct buckets when requested.
      let id = if interleave_stride > 1 {
        let bucket = idx % interleave_stride;
        let offset = idx / interleave_stride;
        i64::try_from(bucket * 100_000 + offset + 1)?
      } else {
        i64::try_from(idx + 1)?
      };
      let k = if hotspot_mod == 0 {
        42
      } else {
        i64::try_from(idx)? % hotspot_mod
      };
      let x = i64::try_from(idx * 10)?;
      let _ = write!(
        sql,
        "({id}, {k}, {x}, 'payload-{idx:05}-xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx')"
      );
    }
    exec_ok(session, &sql).await?;
    start = end;
  }
  Ok(())
}

#[test]
fn three_way_comparison_and_explain_plan() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut f = Fixture::new().await?;
    for sql in [
      "CREATE TABLE item (id bigint PRIMARY KEY, k bigint NOT NULL, x int, body text)",
      "CREATE INDEX idx_item_k_x ON item (k) INCLUDE (x)",
    ] {
      exec_ok(&mut f.session_a, sql).await?;
    }
    f.log.clear_written();
    batch_insert_item(&mut f.session_a, "item", 300, 100, 3).await?;
    f.split_collected_regions();

    let exp_key = exec_explain(
      &mut f.session_a,
      "EXPLAIN SELECT k FROM item WHERE k >= 10 AND k < 60 ORDER BY k",
    )
    .await?;
    assert!(exp_key.contains("Index Only Scan"), "plan: {exp_key}");
    assert!(exp_key.contains("idx_item_k_x"), "plan: {exp_key}");

    let exp_inc = exec_explain(
      &mut f.session_a,
      "EXPLAIN SELECT k, x FROM item WHERE k >= 10 AND k < 60",
    )
    .await?;
    assert!(exp_inc.contains("Index Only Scan"), "plan: {exp_inc}");

    let exp_full = exec_explain(
      &mut f.session_a,
      "EXPLAIN SELECT k, x, body FROM item WHERE k >= 10 AND k < 60",
    )
    .await?;
    assert!(exp_full.contains("Index Scan"), "plan: {exp_full}");
    assert!(!exp_full.contains("Index Only Scan"), "plan: {exp_full}");

    // Ground truth from full sequential scan.
    let mut seq_all = exec_rows(&mut f.session_a, "SELECT k, x, body FROM item").await?;
    seq_all.retain(|row| {
      row[0]
        .as_deref()
        .and_then(|s| s.parse::<i64>().ok())
        .is_some_and(|k| (10..60).contains(&k))
    });
    seq_all.sort();

    // 1. Key-only covering scan.
    f.log.reset();
    let mut rows_key = exec_rows(
      &mut f.session_a,
      "SELECT k FROM item WHERE k >= 10 AND k < 60",
    )
    .await?;
    let snap_key = f.log.snap();
    rows_key.sort();
    let expected_key: Vec<Vec<Option<String>>> =
      seq_all.iter().map(|r| vec![r[0].clone()]).collect();
    assert_eq!(rows_key, expected_key);
    assert_zero_base(snap_key, "key_only");
    assert!(snap_key.index_scan_cnt > 0 || snap_key.copr_index_rpc_cnt > 0);

    // 2. Key + INCLUDE covering scan.
    f.log.reset();
    let mut rows_inc = exec_rows(
      &mut f.session_a,
      "SELECT k, x FROM item WHERE k >= 10 AND k < 60",
    )
    .await?;
    let snap_inc = f.log.snap();
    rows_inc.sort();
    let expected_inc: Vec<Vec<Option<String>>> = seq_all
      .iter()
      .map(|r| vec![r[0].clone(), r[1].clone()])
      .collect();
    assert_eq!(rows_inc, expected_inc);
    assert_zero_base(snap_inc, "key_include");
    assert!(snap_inc.index_scan_cnt > 0 || snap_inc.copr_index_rpc_cnt > 0);

    // 3. Non-covering lookup (`body`).
    f.log.reset();
    let mut rows_full = exec_rows(
      &mut f.session_a,
      "SELECT k, x, body FROM item WHERE k >= 10 AND k < 60",
    )
    .await?;
    let snap_full = f.log.snap();
    rows_full.sort();
    assert_eq!(rows_full, seq_all);
    assert!(snap_full.base_get_key_cnt > 0);
    assert!(snap_full.index_scan_cnt > 0 || snap_full.copr_handle_byte_cnt > 0);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn cardinalities_hotspot_interleaved_regions_reverse_residual_limit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut f = Fixture::new().await?;
    for (name, cnt, mod_k, stride) in [
      ("t1", 1_usize, 10_i64, 1_usize),
      ("t257", 257, 64, 4),
      ("t10k", 10_000, 128, 8),
    ] {
      exec_ok(
        &mut f.session_a,
        &format!(
          "CREATE TABLE {name} (id bigint PRIMARY KEY, k bigint NOT NULL, x int, body text)"
        ),
      )
      .await?;
      exec_ok(
        &mut f.session_a,
        &format!("CREATE INDEX idx_{name}_k_x ON {name} (k) INCLUDE (x)"),
      )
      .await?;
      f.log.clear_written();
      batch_insert_item(&mut f.session_a, name, cnt, mod_k, stride).await?;
      f.split_collected_regions();

      // Forward + residual filter.
      let expected_all =
        exec_rows(&mut f.session_a, &format!("SELECT id, k, x FROM {name}")).await?;
      let mut expected_filt: Vec<Vec<Option<String>>> = expected_all
        .iter()
        .filter(|row| {
          let k = row[1]
            .as_deref()
            .and_then(|s| s.parse::<i64>().ok())
            .unwrap_or(-1);
          let x = row[2]
            .as_deref()
            .and_then(|s| s.parse::<i64>().ok())
            .unwrap_or(-1);
          (0..10).contains(&k) && x % 2 == 0
        })
        .map(|row| vec![row[1].clone(), row[2].clone()])
        .collect();
      expected_filt.sort();

      f.log.reset();
      let mut got = exec_rows(
        &mut f.session_a,
        &format!("SELECT k, x FROM {name} WHERE k >= 0 AND k < 10 AND x % 2 = 0"),
      )
      .await?;
      got.sort();
      assert_eq!(got, expected_filt, "table {name} forward mismatch");
      assert_zero_base(f.log.snap(), name);

      // Reverse + LIMIT 1.
      f.log.reset();
      let got_lim = exec_rows(
        &mut f.session_a,
        &format!("SELECT k FROM {name} WHERE k >= 0 ORDER BY k DESC LIMIT 1"),
      )
      .await?;
      let max_k = expected_all
        .iter()
        .filter_map(|r| r[1].as_deref()?.parse::<i64>().ok())
        .max()
        .ok_or("non-empty max_k")?;
      assert_eq!(got_lim, vec![vec![Some(max_k.to_string())]], "table {name}");
      assert_zero_base(f.log.snap(), &format!("{name} desc limit 1"));
    }

    // Dedicated single-hotspot table (`k = 42` for all 600 rows across multiple pages).
    for sql in [
      "CREATE TABLE hotspot (id bigint PRIMARY KEY, k bigint NOT NULL, x int, body text)",
      "CREATE INDEX idx_hotspot_k_x ON hotspot (k) INCLUDE (x)",
    ] {
      exec_ok(&mut f.session_a, sql).await?;
    }
    f.log.clear_written();
    batch_insert_item(&mut f.session_a, "hotspot", 600, 0, 5).await?;
    f.split_collected_regions();

    f.log.reset();
    let got_hot = exec_rows(&mut f.session_a, "SELECT k, x FROM hotspot WHERE k = 42").await?;
    assert_eq!(got_hot.len(), 600);
    assert_zero_base(f.log.snap(), "hotspot");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn fallback_for_normalized_keys_sys_col_and_lock_read() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut f = Fixture::new().await?;
    for sql in [
      "CREATE TABLE norm_t (id bigint PRIMARY KEY, f double precision, n numeric(10, 2), k bigint, body text)",
      "CREATE INDEX idx_norm_f ON norm_t (f)",
      "CREATE INDEX idx_norm_n ON norm_t (n)",
      "CREATE INDEX idx_norm_k ON norm_t (k)",
      "INSERT INTO norm_t VALUES (1, '-0.0'::float8, 12.30, 7, 'a'), (2, 1.5, 45.67, 7, 'b')",
    ] {
      exec_ok(&mut f.session_a, sql).await?;
    }

    for (sql, label) in [
      ("EXPLAIN SELECT f FROM norm_t WHERE f = 0.0", "float key"),
      ("EXPLAIN SELECT n FROM norm_t WHERE n = 12.30", "numeric key"),
      ("EXPLAIN SELECT xmin, k FROM norm_t WHERE k = 7", "sys col"),
      ("EXPLAIN SELECT k FROM norm_t WHERE k = 7 FOR UPDATE", "lock read"),
    ] {
      let plan = exec_explain(&mut f.session_a, sql).await?;
      assert!(!plan.contains("Index Only Scan"), "{label} must not cover: {plan}");
    }

    assert_eq!(
      exec_rows(&mut f.session_a, "SELECT f FROM norm_t WHERE f = 0.0").await?,
      vec![vec![Some("-0.0".to_string())]]
    );
    assert_eq!(
      exec_rows(&mut f.session_a, "SELECT n FROM norm_t WHERE n = 12.30").await?,
      vec![vec![Some("12.30".to_string())]]
    );

    exec_ok(&mut f.session_a, "BEGIN").await?;
    let locked = exec_rows(&mut f.session_a, "SELECT k FROM norm_t WHERE k = 7 FOR UPDATE").await?;
    assert_eq!(locked.len(), 2);
    exec_ok(&mut f.session_a, "COMMIT").await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn txn_key_include_updates_savepoint_rollback_isolation_and_abort() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut f = Fixture::new().await?;
    for sql in [
      "CREATE TABLE txn_t (id bigint PRIMARY KEY, k bigint NOT NULL, x int, body text)",
      "CREATE INDEX idx_txn_k_x ON txn_t (k) INCLUDE (x)",
      "INSERT INTO txn_t VALUES (1, 10, 100, 'r1'), (2, 20, 200, 'r2'), (3, 30, 300, 'r3'), (4, 40, 400, 'r4')",
    ] {
      exec_ok(&mut f.session_a, sql).await?;
    }

    // In-transaction key update, include-only update, insert, delete, savepoint & rollback.
    exec_ok(&mut f.session_a, "BEGIN").await?;
    for sql in [
      "UPDATE txn_t SET k = 25 WHERE id = 1",
      "UPDATE txn_t SET x = 999 WHERE id = 2",
      "DELETE FROM txn_t WHERE id = 3",
      "INSERT INTO txn_t VALUES (5, 22, 555, 'r5')",
    ] {
      exec_ok(&mut f.session_a, sql).await?;
    }

    f.log.reset();
    let mut cov_mid = exec_rows(
      &mut f.session_a,
      "SELECT k, x FROM txn_t WHERE k >= 10 AND k <= 50 ORDER BY k, x",
    )
    .await?;
    assert_zero_base(f.log.snap(), "in-txn overlay");
    assert_eq!(
      cov_mid,
      vec![
        vec![Some("20".into()), Some("999".into())],
        vec![Some("22".into()), Some("555".into())],
        vec![Some("25".into()), Some("100".into())],
        vec![Some("40".into()), Some("400".into())],
      ]
    );

    exec_ok(&mut f.session_a, "SAVEPOINT sp1").await?;
    exec_ok(&mut f.session_a, "UPDATE txn_t SET k = 99, x = -1 WHERE id = 4").await?;
    exec_ok(&mut f.session_a, "ROLLBACK TO SAVEPOINT sp1").await?;

    f.log.reset();
    let cov_after_sp = exec_rows(
      &mut f.session_a,
      "SELECT k, x FROM txn_t WHERE k >= 10 AND k <= 100 ORDER BY k, x",
    )
    .await?;
    assert_zero_base(f.log.snap(), "savepoint rollback");
    assert_eq!(cov_after_sp, cov_mid);

    exec_ok(&mut f.session_a, "ROLLBACK").await?;
    cov_mid = exec_rows(
      &mut f.session_a,
      "SELECT k, x FROM txn_t WHERE k >= 10 AND k <= 50 ORDER BY k, x",
    )
    .await?;
    assert_eq!(
      cov_mid,
      vec![
        vec![Some("10".into()), Some("100".into())],
        vec![Some("20".into()), Some("200".into())],
        vec![Some("30".into()), Some("300".into())],
        vec![Some("40".into()), Some("400".into())],
      ]
    );

    // Concurrent commit under REPEATABLE READ vs READ COMMITTED.
    exec_ok(&mut f.session_a, "BEGIN ISOLATION LEVEL REPEATABLE READ").await?;
    let rr_before = exec_rows(&mut f.session_a, "SELECT k, x FROM txn_t WHERE k = 20").await?;
    assert_eq!(rr_before, vec![vec![Some("20".into()), Some("200".into())]]);
    exec_ok(&mut f.session_b, "INSERT INTO txn_t VALUES (6, 20, 206, 'conc')").await?;

    f.log.reset();
    let rr_after = exec_rows(&mut f.session_a, "SELECT k, x FROM txn_t WHERE k = 20").await?;
    assert_eq!(rr_after, rr_before);
    assert_zero_base(f.log.snap(), "repeatable read");
    exec_ok(&mut f.session_a, "COMMIT").await?;

    exec_ok(&mut f.session_a, "BEGIN ISOLATION LEVEL READ COMMITTED").await?;
    let rc_first = exec_rows(&mut f.session_a, "SELECT k, x FROM txn_t WHERE k = 20 ORDER BY x").await?;
    assert_eq!(rc_first.len(), 2);
    exec_ok(&mut f.session_b, "INSERT INTO txn_t VALUES (7, 20, 207, 'conc2')").await?;
    f.log.reset();
    let rc_second = exec_rows(&mut f.session_a, "SELECT k, x FROM txn_t WHERE k = 20 ORDER BY x").await?;
    assert_eq!(rc_second.len(), 3);
    assert_zero_base(f.log.snap(), "read committed");
    exec_ok(&mut f.session_a, "COMMIT").await?;

    // Cancel via AbortSource and reopen cleanly.
    let abort = AbortSource::new();
    abort.abort();
    let canceled = f
      .session_a
      .execute_simple(
        "SELECT k, x FROM txn_t WHERE k = 20 ORDER BY x",
        TimeoutBudget::empty(),
        &abort.token(),
      )
      .await;
    assert!(canceled.is_err());

    f.log.reset();
    let reopened = exec_rows(&mut f.session_a, "SELECT k, x FROM txn_t WHERE k = 20 ORDER BY x").await?;
    assert_eq!(reopened, rc_second);
    assert_zero_base(f.log.snap(), "abort reopen");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
