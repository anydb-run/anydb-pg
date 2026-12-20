//! End-to-end `EXISTS` `PartialAgg` leaf wiring checks against `anydb_pg_engine`.

use core::mem;
use std::{cell::RefCell, error, rc::Rc, time::Instant};

use anydb_base::{AdaptiveWindow, TimeoutBudget, TimeoutCeiling};
use anydb_kv::{
  CoprBatch, CoprClient, CoprReq, CoprValue, DagPlan, DestroyReq, ExecNode, GetReq, KeyLi,
  KeyPage, KeyspaceCodec, KvClient, KvIdentity, KvResult, REQ_TYPE_DAG, Route, ScanLockReq,
  ScanLockResp, ScanReq,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_mock::{CoprRow, MockCluster, MockTiKvClient};
use anydb_kv_proto::tipb;
use anydb_pg_engine::{EmbedSqlSession, EngineCtx, auth::auth_lookup};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_runtime::AnyDbConfig;
use anydb_store::row_prefix;
use anydb_tuple::{decode_i64, encode_i64};
use hio::MockRuntime;
use hio_sync::AbortSource;
use ihash::{HashMap, HashMapExt};

mod support;

type TestResult<T = ()> = Result<T, Box<dyn error::Error>>;

/// Recorded `Aggregation` executor header from a dispatched `DagRequest`.
#[derive(Debug, Clone)]
struct SeenAgg {
  group_len: usize,
  agg_tp_li: Vec<i32>,
}

type SeededTableMap = HashMap<i64, Vec<CoprRow>>;

/// `MockTiKvClient` wrapper recording dispatched `Aggregation` DAGs and returning
/// exact typed `GROUP BY` / `MIN` / `MAX` rows with SQL `NULL` semantics.
#[derive(Clone)]
struct AggRecordingKv {
  inner: MockTiKvClient,
  seeded_map: Rc<RefCell<SeededTableMap>>,
  seen_agg_li: Rc<RefCell<Vec<SeenAgg>>>,
}

impl AggRecordingKv {
  fn new(inner: MockTiKvClient) -> Self {
    Self {
      inner,
      seeded_map: Rc::new(RefCell::new(HashMap::new())),
      seen_agg_li: Rc::new(RefCell::new(Vec::new())),
    }
  }

  fn set_table_rows(&self, table_id: i64, rows: Vec<CoprRow>) {
    self.seeded_map.borrow_mut().insert(table_id, rows);
  }

  fn take_seen(&self) -> Vec<SeenAgg> {
    mem::take(&mut *self.seen_agg_li.borrow_mut())
  }
}

impl KvIdentity for AggRecordingKv {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvTxnRpc for AggRecordingKv {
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

type AggExprPair<'a> = (&'a [tipb::Expr], &'a [tipb::Expr]);
type MinMaxGroups = HashMap<Option<i64>, (Option<i64>, Option<i64>)>;

type TableScanLeaf<'a> = (i64, &'a [tipb::ColumnInfo]);

fn find_table_scan(node: &ExecNode) -> Option<TableScanLeaf<'_>> {
  match node {
    ExecNode::TableScan {
      table_id,
      column_li,
      ..
    } => Some((*table_id, column_li.as_slice())),
    ExecNode::Selection { child, .. }
    | ExecNode::Projection { child, .. }
    | ExecNode::Aggregation { child, .. }
    | ExecNode::TopN { child, .. }
    | ExecNode::Limit { child, .. } => find_table_scan(child),
    ExecNode::IndexScan { .. } => None,
  }
}

fn project_rows(rows: &[CoprRow], column_li: &[tipb::ColumnInfo]) -> Vec<CoprRow> {
  rows
    .iter()
    .map(|row| {
      let col_li = column_li
        .iter()
        .map(|col| {
          usize::try_from(col.column_id.saturating_sub(1))
            .ok()
            .and_then(|idx| row.col_li.get(idx).cloned())
            .unwrap_or(CoprValue::Null)
        })
        .collect();
      CoprRow::new(row.handle.clone(), col_li)
    })
    .collect()
}

fn find_agg(node: &ExecNode) -> Option<AggExprPair<'_>> {
  match node {
    ExecNode::Aggregation {
      group_by_li,
      agg_func_li,
      ..
    } => Some((group_by_li.as_slice(), agg_func_li.as_slice())),
    ExecNode::Selection { child, .. }
    | ExecNode::Projection { child, .. }
    | ExecNode::TopN { child, .. }
    | ExecNode::Limit { child, .. } => find_agg(child),
    ExecNode::TableScan { .. } | ExecNode::IndexScan { .. } => None,
  }
}

fn decode_col_slot(expr: &tipb::Expr) -> Option<usize> {
  if expr.tp != tipb::ExprType::ColumnRef as i32 {
    return None;
  }
  let raw = decode_i64(&expr.val).ok()?;
  usize::try_from(raw).ok()
}

fn eval_exact_agg_batch(
  group_by_li: &[tipb::Expr],
  agg_func_li: &[tipb::Expr],
  rows: &[CoprRow],
) -> Option<CoprBatch> {
  if group_by_li.len() != 1 {
    return None;
  }
  let key_col = decode_col_slot(&group_by_li[0])?;
  let val_col = if agg_func_li.is_empty() {
    None
  } else {
    Some(decode_col_slot(agg_func_li[0].child_li.first()?)?)
  };
  let mut groups: MinMaxGroups = HashMap::new();
  for row in rows {
    let key = match row.col_li.get(key_col) {
      Some(CoprValue::Int(v)) => Some(*v),
      Some(CoprValue::Null) | None => None,
      _ => return None,
    };
    let val = val_col.and_then(|col| match row.col_li.get(col) {
      Some(CoprValue::Int(v)) => Some(*v),
      _ => None,
    });
    let entry = groups.entry(key).or_insert((None, None));
    if let Some(v) = val {
      entry.0 = Some(entry.0.map_or(v, |cur| cur.min(v)));
      entry.1 = Some(entry.1.map_or(v, |cur| cur.max(v)));
    }
  }
  let mut batch = CoprBatch::with_col_cnt(agg_func_li.len() + 1);
  for (key, (min_v, max_v)) in groups {
    let mut row = Vec::with_capacity(agg_func_li.len() + 1);
    for func in agg_func_li {
      let chosen = if func.tp == tipb::ExprType::Min as i32 {
        min_v
      } else if func.tp == tipb::ExprType::Max as i32 {
        max_v
      } else {
        return None;
      };
      row.push(chosen.map_or(CoprValue::Null, CoprValue::Int));
    }
    row.push(key.map_or(CoprValue::Null, CoprValue::Int));
    batch.push_row_owned(Vec::new(), row).ok()?;
  }
  Some(batch)
}

impl KvClient for AggRecordingKv {
  async fn tso(&self) -> KvResult<u64> {
    self.inner.tso().await
  }

  async fn get(&self, req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.get(req).await
  }

  async fn scan(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.inner.scan(req).await
  }

  async fn scan_multi(&self, req_li: Vec<ScanReq>) -> KvResult<Vec<Vec<(Vec<u8>, Vec<u8>)>>> {
    self.inner.scan_multi(req_li).await
  }

  async fn scan_reverse(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.inner.scan_reverse(req).await
  }

  async fn scan_key(&self, req: ScanReq) -> KvResult<KeyLi> {
    self.inner.scan_key(req).await
  }

  async fn scan_key_reverse(&self, req: ScanReq) -> KvResult<KeyLi> {
    self.inner.scan_key_reverse(req).await
  }

  async fn scan_key_byte(&self, req: ScanReq, byte_max: usize) -> KvResult<KeyPage> {
    self.inner.scan_key_byte(req, byte_max).await
  }

  async fn scan_byte(&self, req: ScanReq, byte_max: usize) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.inner.scan_byte(req, byte_max).await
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
    if req.req_type == REQ_TYPE_DAG
      && let Ok(dag) = DagPlan::from_dag_bytes(req.dag_data.as_ref())
      && let Some((table_id, column_li)) = find_table_scan(&dag.root)
    {
      let projected = self
        .seeded_map
        .borrow()
        .get(&table_id)
        .map(|rows| project_rows(rows, column_li));
      if let Some((group_by_li, agg_func_li)) = find_agg(&dag.root) {
        self.seen_agg_li.borrow_mut().push(SeenAgg {
          group_len: group_by_li.len(),
          agg_tp_li: agg_func_li.iter().map(|func| func.tp).collect(),
        });
        if let Some(ref rows) = projected
          && let Some(batch) = eval_exact_agg_batch(group_by_li, agg_func_li, rows)
        {
          return Ok(batch);
        }
      } else if matches!(dag.root, ExecNode::TableScan { .. })
        && let Some(rows) = projected
      {
        let mut batch = CoprBatch::with_col_cnt(column_li.len());
        for row in rows {
          batch.push_row_owned(row.handle, row.col_li)?;
        }
        return Ok(batch);
      }
    }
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

fn diag(error: Box<anydb_pg_err::PgDiag>) -> Box<dyn error::Error> {
  format!("{} ({})", error.message, error.sqlstate).into()
}

async fn run_ids<B: KvClient>(
  session: &mut EmbedSqlSession<B>,
  sql: &str,
) -> TestResult<Vec<String>> {
  let abort = AbortSource::new();
  let out = session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(diag)?;
  let Some(last) = out.into_iter().last() else {
    return Ok(Vec::new());
  };
  let mut ids = Vec::new();
  if let ExecOutput::RowSet(batch) = last {
    for row in batch.row_li {
      if let Some(Some(cell)) = row.first() {
        ids.push(String::from_utf8_lossy(cell).into_owned());
      }
    }
  }
  Ok(ids)
}

#[test]
fn exists_partial_agg_wires_dedupe_and_minmax_and_falls_back() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default().validate()?;
    let cluster = MockCluster::new();
    let keyspace = support::resolve_keyspace(&cluster, cfg.as_inner())?;
    let backend = AggRecordingKv::new(MockTiKvClient::new(cluster.clone(), keyspace));
    let mut engine = EngineCtx::from_backend(backend.clone(), cfg.as_inner())?;
    engine.install_copr_client(Rc::new(CoprClient::new(backend.clone())));
    let engine = Rc::new(engine);
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let org_id = org.org_id;
    let db_id = database.db_id;
    let mut session =
      EmbedSqlSession::new(Rc::clone(&engine), auth_lookup(org, database, role).identity);

    run_ids(&mut session, "CREATE TABLE p (id BIGINT PRIMARY KEY, tag BIGINT)").await?;
    run_ids(
      &mut session,
      "CREATE TABLE c (id BIGINT PRIMARY KEY, pid BIGINT, tag BIGINT)",
    )
    .await?;
    run_ids(
      &mut session,
      "INSERT INTO p VALUES (1, 10), (2, 20), (3, 30), (4, 40), (5, 50)",
    )
    .await?;
    run_ids(
      &mut session,
      "INSERT INTO c VALUES (1, 1, 10), (2, 1, 10), (3, 2, 20), (4, 2, 99), (5, 3, NULL), (6, 4, NULL), (7, 4, 40)",
    )
    .await?;
    let p_meta = engine
      .probe()
      .dir
      .borrow()
      .table(org_id, db_id, "p")
      .map(|entry| entry.meta.clone())
      .ok_or("missing parent table metadata")?;
    let p_prefix = row_prefix(p_meta.phys_table_id, p_meta.scope_id);
    let p_rows: Vec<CoprRow> = [(1_i64, 10_i64), (2, 20), (3, 30), (4, 40), (5, 50)]
      .into_iter()
      .map(|(id, tag)| {
        let mut handle = p_prefix.clone();
        handle.extend_from_slice(&encode_i64(id));
        CoprRow::new(handle, vec![CoprValue::Int(id), CoprValue::Int(tag)])
      })
      .collect();
    backend.set_table_rows(p_meta.phys_table_id, p_rows.clone());
    cluster.seed_table(p_meta.phys_table_id, p_rows);

    let meta = engine
      .probe()
      .dir
      .borrow()
      .table(org_id, db_id, "c")
      .map(|entry| entry.meta.clone())
      .ok_or("missing child table metadata")?;
    let prefix = row_prefix(meta.phys_table_id, meta.scope_id);
    let seed = [
      (1_i64, Some(1_i64), Some(10_i64)),
      (2, Some(1), Some(10)),
      (3, Some(2), Some(20)),
      (4, Some(2), Some(99)),
      (5, Some(3), None),
      (6, Some(4), None),
      (7, Some(4), Some(40)),
    ];
    let mut rows = Vec::with_capacity(seed.len());
    for (id, pid, tag) in seed {
      let mut handle = prefix.clone();
      handle.extend_from_slice(&encode_i64(id));
      rows.push(CoprRow::new(
        handle,
        vec![
          CoprValue::Int(id),
          pid.map_or(CoprValue::Null, CoprValue::Int),
          tag.map_or(CoprValue::Null, CoprValue::Int),
        ],
      ));
    }
    backend.set_table_rows(meta.phys_table_id, rows.clone());
    cluster.seed_table(meta.phys_table_id, rows);

    // 1. Residual-free EXISTS pushes `GROUP BY pid` with empty `agg_func_li`.
    backend.take_seen();
    let got = run_ids(
      &mut session,
      "SELECT id FROM p WHERE EXISTS (SELECT 1 FROM c WHERE c.pid = p.id) ORDER BY id",
    )
    .await?;
    assert_eq!(got, vec!["1", "2", "3", "4"]);
    let seen = backend.take_seen();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].group_len, 1);
    assert!(seen[0].agg_tp_li.is_empty());

    // 2. Single-column `<>` residual pushes `GROUP BY pid, MIN(tag), MAX(tag)`.
    let got = run_ids(
      &mut session,
      "SELECT id FROM p WHERE EXISTS (SELECT 1 FROM c WHERE c.pid = p.id AND c.tag <> p.tag) ORDER BY id",
    )
    .await?;
    assert_eq!(got, vec!["2"]);
    let seen = backend.take_seen();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].group_len, 1);
    assert_eq!(
      seen[0].agg_tp_li,
      vec![tipb::ExprType::Min as i32, tipb::ExprType::Max as i32]
    );

    // 3. Non-pushable local filter skips PartialAgg DAG and preserves exact output.
    let got = run_ids(
      &mut session,
      "SELECT id FROM p WHERE EXISTS (SELECT 1 FROM c WHERE c.pid = p.id AND c.tag::text ~ '^1') ORDER BY id",
    )
    .await?;
    assert_eq!(got, vec!["1"]);
    assert!(backend.take_seen().is_empty());

    Ok(())
  }))
}
